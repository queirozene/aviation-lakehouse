from datetime import timedelta

from common.spark_session import get_spark_session
from pyspark.sql.functions import atan2, col, cos, lag, lit, radians, row_number, sin, sqrt, when
from pyspark.sql.window import Window

EARTH_RADIUS_KM = 6371.0
LOOKBACK_MINUTES = 15

CREATE_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS nessie.silver.flight_events (
    icao24 STRING,
    event_type STRING,
    event_time TIMESTAMP,
    airport_icao STRING,
    distance_km DOUBLE
) USING iceberg
PARTITIONED BY (days(event_time))
"""


def haversine_distance_km(lat1, lon1, lat2, lon2):
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    a = sin(dlat / 2) ** 2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon / 2) ** 2
    return lit(2 * EARTH_RADIUS_KM) * atan2(sqrt(a), sqrt(1 - a))


def get_watermark(spark):
    """Maior event_time ja presente nos eventos -- None se a tabela ainda esta vazia."""
    row = spark.sql("SELECT MAX(event_time) AS wm FROM nessie.silver.flight_events").collect()[0]
    return row["wm"]


def detect_transitions(spark, watermark=None):
    flights = spark.table("nessie.silver.flight_positions")

    if watermark is not None:
        # Volta alguns minutos antes do watermark, nao exatamente nele --
        # o lag() precisa enxergar a posicao ANTERIOR de cada aeronave pra
        # detectar corretamente uma transicao bem na borda entre o que ja
        # foi processado e o que e novo. Sem essa folga, arriscamos perder
        # uma decolagem/pouso que aconteceu logo apos o ultimo evento salvo.
        since = watermark - timedelta(minutes=LOOKBACK_MINUTES)
        flights = flights.filter(col("event_time") >= lit(since))

    per_aircraft = Window.partitionBy("icao24").orderBy("event_time")
    with_prev = flights.withColumn("prev_on_ground", lag("on_ground").over(per_aircraft))

    transitions = (
        with_prev
        .filter(col("prev_on_ground").isNotNull() & (col("prev_on_ground") != col("on_ground")))
        .withColumn("event_type", when(col("on_ground"), "landing").otherwise("takeoff"))
        .select("icao24", "event_type", "event_time", "latitude", "longitude")
    )
    return transitions


def attach_nearest_airport(spark, transitions):
    airports = spark.table("nessie.silver.airports").select(
        col("icao_code").alias("airport_icao"),
        col("latitude_deg").alias("airport_lat"),
        col("longitude_deg").alias("airport_lon"),
    )

    joined = transitions.crossJoin(airports).withColumn(
        "distance_km",
        haversine_distance_km(col("latitude"), col("longitude"), col("airport_lat"), col("airport_lon")),
    )

    nearest_window = Window.partitionBy("icao24", "event_time", "event_type").orderBy("distance_km")

    nearest = (
        joined
        .withColumn("_rn", row_number().over(nearest_window))
        .filter(col("_rn") == 1)
        .select("icao24", "event_type", "event_time", "airport_icao", "distance_km")
    )
    return nearest


def merge_into_silver(spark, source_df):
    source_df.createOrReplaceTempView("events_source")
    spark.sql("""
        MERGE INTO nessie.silver.flight_events AS target
        USING events_source AS source
        ON target.icao24 = source.icao24
           AND target.event_time = source.event_time
           AND target.event_type = source.event_type
        WHEN NOT MATCHED THEN INSERT *
    """)


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sql(CREATE_TABLE_DDL)

    watermark = get_watermark(spark)
    print("watermark (event_time >=, com folga de %dmin):" % LOOKBACK_MINUTES, watermark)

    transitions = detect_transitions(spark, watermark)
    events = attach_nearest_airport(spark, transitions)
    merge_into_silver(spark, events)

    print("RESULT silver.flight_events:", spark.table("nessie.silver.flight_events").count())
