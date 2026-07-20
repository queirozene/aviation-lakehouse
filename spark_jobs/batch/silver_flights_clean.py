from common.spark_session import get_spark_session
from pyspark.sql.functions import col, lit, row_number, substring, trim
from pyspark.sql.window import Window

CREATE_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS nessie.silver.flight_positions (
    airline_icao STRING,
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
    ingested_at TIMESTAMP,
    airline_name STRING,
    airline_country STRING
) USING iceberg
PARTITIONED BY (days(event_time))
"""


def get_watermark(spark):
    """Maior ingested_at ja presente na silver -- None se a tabela ainda esta vazia."""
    row = spark.sql("SELECT MAX(ingested_at) AS wm FROM nessie.silver.flight_positions").collect()[0]
    return row["wm"]


def dedupe(bronze):
    window = Window.partitionBy("icao24", "event_time").orderBy(col("ingested_at").desc())
    return (
        bronze
        .withColumn("_rn", row_number().over(window))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )


def clean_flights(spark, watermark=None):
    bronze = spark.table("nessie.bronze.flight_positions")

    if watermark is not None:
        # >= (nao >) de proposito: mais seguro reprocessar por engano um
        # registro que ja esta na silver (o MERGE ignora, nao duplica) do
        # que arriscar pular um registro que ainda nao chegou.
        bronze = bronze.filter(col("ingested_at") >= lit(watermark))

    deduped = dedupe(bronze)

    cleaned = (
        deduped
        .withColumn("callsign", trim(col("callsign")))
        .withColumn("airline_icao", substring(col("callsign"), 1, 3))
    )

    airlines = spark.table("nessie.silver.airlines").select(
        col("icao").alias("airline_icao"),
        col("name").alias("airline_name"),
        col("country").alias("airline_country"),
    )

    return cleaned.join(airlines, on="airline_icao", how="left")


def merge_into_silver(spark, source_df):
    source_df.createOrReplaceTempView("flights_source")
    spark.sql("""
        MERGE INTO nessie.silver.flight_positions AS target
        USING flights_source AS source
        ON target.icao24 = source.icao24 AND target.event_time = source.event_time
        WHEN NOT MATCHED THEN INSERT *
    """)


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql(CREATE_TABLE_DDL)

    watermark = get_watermark(spark)
    print("watermark (ingested_at >=):", watermark)

    cleaned = clean_flights(spark, watermark)
    merge_into_silver(spark, cleaned)

    print("RESULT silver.flight_positions:", spark.table("nessie.silver.flight_positions").count())
