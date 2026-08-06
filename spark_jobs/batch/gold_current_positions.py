from common.spark_session import get_spark_session
from pyspark.sql.functions import col, current_timestamp, round as spark_round, row_number, unix_timestamp
from pyspark.sql.window import Window


def build_current_positions(spark):
    """Ultima posicao conhecida de cada aeronave.

    Nao filtra por frescor aqui de proposito: expoe a idade da posicao como
    coluna (position_age_minutes) e deixa o dashboard decidir o corte. Assim
    o mesmo dado serve tanto para "mapa ao vivo" (filtrando idade baixa)
    quanto para "ultima posicao conhecida" (sem filtro), sem precisar de
    dois jobs diferentes.
    """
    flights = spark.table("nessie.silver.flight_positions")
    latest_per_aircraft = Window.partitionBy("icao24").orderBy(col("event_time").desc())

    return (
        flights
        .withColumn("_rn", row_number().over(latest_per_aircraft))
        .filter(col("_rn") == 1)
        .drop("_rn")
        .withColumn(
            "position_age_minutes",
            spark_round(
                (unix_timestamp(current_timestamp()) - unix_timestamp(col("event_time"))) / 60.0,
                1,
            ),
        )
        .select(
            "icao24",
            "callsign",
            "airline_icao",
            "airline_name",
            "origin_country",
            "latitude",
            "longitude",
            "baro_altitude",
            "velocity",
            "true_track",
            "on_ground",
            "event_time",
            "position_age_minutes",
        )
    )


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")

    current = build_current_positions(spark)
    current.writeTo("nessie.gold.current_positions").createOrReplace()

    print("RESULT gold.current_positions:", spark.table("nessie.gold.current_positions").count())
