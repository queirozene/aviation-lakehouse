from common.spark_session import get_spark_session
from pyspark.sql.functions import col, current_timestamp, from_json, from_unixtime, to_timestamp
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "flights.raw"
CHECKPOINT_LOCATION = "/opt/spark_jobs/checkpoints/bronze_flights_stream"

FLIGHT_SCHEMA = StructType([
    StructField("icao24", StringType()),
    StructField("callsign", StringType()),
    StructField("origin_country", StringType()),
    StructField("time_position", LongType()),
    StructField("last_contact", LongType()),
    StructField("longitude", DoubleType()),
    StructField("latitude", DoubleType()),
    StructField("baro_altitude", DoubleType()),
    StructField("on_ground", BooleanType()),
    StructField("velocity", DoubleType()),
    StructField("true_track", DoubleType()),
    StructField("vertical_rate", DoubleType()),
])

CREATE_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS nessie.bronze.flight_positions (
    icao24 STRING,
    callsign STRING,
    origin_country STRING,
    time_position BIGINT,
    last_contact BIGINT,
    longitude DOUBLE,
    latitude DOUBLE,
    baro_altitude DOUBLE,
    on_ground BOOLEAN,
    velocity DOUBLE,
    true_track DOUBLE,
    vertical_rate DOUBLE,
    event_time TIMESTAMP,
    ingested_at TIMESTAMP
) USING iceberg
PARTITIONED BY (days(event_time))
"""


def build_stream(spark):
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = raw.select(
        from_json(col("value").cast("string"), FLIGHT_SCHEMA).alias("flight")
    ).select("flight.*")

    enriched = (
        parsed
        .withColumn("event_time", to_timestamp(from_unixtime(col("last_contact"))))
        .withColumn("ingested_at", current_timestamp())
    )

    return enriched


def run():
    spark = get_spark_session()

    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")
    spark.sql(CREATE_TABLE_DDL)

    stream_df = build_stream(spark)

    query = (
        stream_df.writeStream
        .format("iceberg")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .toTable("nessie.bronze.flight_positions")
    )

    query.awaitTermination()


if __name__ == "__main__":
    run()
