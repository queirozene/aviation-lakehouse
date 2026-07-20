from common.spark_session import get_spark_session
from pyspark.sql.functions import (
    avg,
    col,
    count,
    countDistinct,
    date_trunc,
    expr,
    lead,
    to_date,
    unix_timestamp,
)
from pyspark.sql.window import Window


def build_route_legs(spark):
    events = spark.table("nessie.silver.flight_events")
    per_aircraft = Window.partitionBy("icao24").orderBy("event_time")

    with_next = (
        events
        .withColumn("next_event_type", lead("event_type").over(per_aircraft))
        .withColumn("next_airport", lead("airport_icao").over(per_aircraft))
        .withColumn("next_event_time", lead("event_time").over(per_aircraft))
    )

    legs = (
        with_next
        .filter((col("event_type") == "takeoff") & (col("next_event_type") == "landing"))
        .select(
            col("icao24"),
            col("airport_icao").alias("origin_airport"),
            col("next_airport").alias("destination_airport"),
            col("event_time").alias("departure_time"),
            col("next_event_time").alias("arrival_time"),
        )
    )
    return legs


def flights_per_route_daily(spark, legs):
    result = (
        legs
        .withColumn("flight_date", to_date("departure_time"))
        .groupBy("origin_airport", "destination_airport", "flight_date")
        .agg(count("*").alias("flight_count"))
    )
    result.writeTo("nessie.gold.flights_per_route_daily").createOrReplace()


def airline_speed_altitude_daily(spark):
    flights = spark.table("nessie.silver.flight_positions")
    result = (
        flights
        .filter(col("airline_icao").isNotNull())
        .withColumn("flight_date", to_date("event_time"))
        .groupBy("airline_icao", "airline_name", "flight_date")
        .agg(
            avg("velocity").alias("avg_velocity"),
            avg("baro_altitude").alias("avg_baro_altitude"),
        )
    )
    result.writeTo("nessie.gold.airline_speed_altitude_daily").createOrReplace()


def airport_congestion_hourly(spark):
    events = spark.table("nessie.silver.flight_events")
    result = (
        events
        .withColumn("hour", date_trunc("hour", col("event_time")))
        .groupBy("airport_icao", "hour")
        .agg(countDistinct("icao24").alias("distinct_aircraft"))
    )
    result.writeTo("nessie.gold.airport_congestion_hourly").createOrReplace()


def delay_estimates(spark):
    # Heuristica: tempo de solo (turnaround) entre pouso e proxima decolagem
    # da mesma aeronave no mesmo aeroporto. Nao existe dado de horario
    # programado nessa fonte, entao isso NAO e atraso real -- e uma
    # aproximacao de tempo de permanencia em solo comparado a mediana.
    events = spark.table("nessie.silver.flight_events")
    per_aircraft = Window.partitionBy("icao24").orderBy("event_time")

    with_next = (
        events
        .withColumn("next_event_type", lead("event_type").over(per_aircraft))
        .withColumn("next_airport", lead("airport_icao").over(per_aircraft))
        .withColumn("next_event_time", lead("event_time").over(per_aircraft))
    )

    turnarounds = (
        with_next
        .filter(
            (col("event_type") == "landing")
            & (col("next_event_type") == "takeoff")
            & (col("airport_icao") == col("next_airport"))
        )
        .withColumn(
            "turnaround_minutes",
            (unix_timestamp("next_event_time") - unix_timestamp("event_time")) / 60.0,
        )
        .select("icao24", col("airport_icao").alias("airport"), "turnaround_minutes")
    )

    median_by_airport = turnarounds.groupBy("airport").agg(
        expr("percentile_approx(turnaround_minutes, 0.5)").alias("median_turnaround_minutes")
    )

    result = turnarounds.join(median_by_airport, on="airport").withColumn(
        "delta_from_median_minutes", col("turnaround_minutes") - col("median_turnaround_minutes")
    )
    result.writeTo("nessie.gold.delay_estimates").createOrReplace()


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")

    legs = build_route_legs(spark)
    flights_per_route_daily(spark, legs)
    airline_speed_altitude_daily(spark)
    airport_congestion_hourly(spark)
    delay_estimates(spark)

    for t in [
        "flights_per_route_daily",
        "airline_speed_altitude_daily",
        "airport_congestion_hourly",
        "delay_estimates",
    ]:
        print(f"RESULT gold.{t}:", spark.table(f"nessie.gold.{t}").count())
