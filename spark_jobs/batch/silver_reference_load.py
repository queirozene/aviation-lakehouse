from common.spark_session import get_spark_session
from pyspark.sql.functions import col
from pyspark.sql.types import DoubleType

# Escopo geografico do projeto: Brasil + vizinhos da America do Sul
SOUTH_AMERICA_ISO_CODES = [
    "AR", "BO", "BR", "CL", "CO", "EC", "GF", "GY", "PY", "PE", "SR", "UY", "VE",
]

# OpenFlights nao usa codigo ISO na coluna "country", usa o nome por extenso em ingles
SOUTH_AMERICA_COUNTRY_NAMES = [
    "Argentina", "Bolivia", "Brazil", "Chile", "Colombia", "Ecuador",
    "Guyana", "Paraguay", "Peru", "Suriname", "Uruguay", "Venezuela",
]


def load_airports_silver(spark):
    bronze = spark.table("nessie.bronze.airports_raw")

    silver = (
        bronze
        .filter(col("iso_country").isin(SOUTH_AMERICA_ISO_CODES))
        .filter(col("type") != "closed")
        .filter(col("latitude_deg").isNotNull() & col("longitude_deg").isNotNull())
        .withColumn("latitude_deg", col("latitude_deg").cast(DoubleType()))
        .withColumn("longitude_deg", col("longitude_deg").cast(DoubleType()))
        .select(
            col("ident").alias("icao_code"),
            col("iata_code"),
            col("name"),
            col("type"),
            col("iso_country"),
            col("municipality"),
            col("latitude_deg"),
            col("longitude_deg"),
            col("elevation_ft"),
            col("ingested_at"),
        )
    )
    silver.writeTo("nessie.silver.airports").createOrReplace()


def load_airlines_silver(spark):
    bronze = spark.table("nessie.bronze.airlines_raw")

    silver = (
        bronze
        .filter(col("active") == "Y")
        .filter(col("country").isin(SOUTH_AMERICA_COUNTRY_NAMES))
        .select(
            col("airline_id"),
            col("name"),
            col("iata"),
            col("icao"),
            col("callsign"),
            col("country"),
            col("ingested_at"),
        )
    )
    silver.writeTo("nessie.silver.airlines").createOrReplace()


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")

    load_airports_silver(spark)
    load_airlines_silver(spark)

    print("silver.airports:", spark.table("nessie.silver.airports").count())
    print("silver.airlines:", spark.table("nessie.silver.airlines").count())
