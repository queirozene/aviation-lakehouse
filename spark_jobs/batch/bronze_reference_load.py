from common.spark_session import get_spark_session
from pyspark.sql.functions import current_timestamp

DATA_DIR = "/opt/data/raw"


def load_airports_bronze(spark):
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{DATA_DIR}/airports.csv")
        .withColumn("ingested_at", current_timestamp())
    )
    df.writeTo("nessie.bronze.airports_raw").createOrReplace()


def load_airlines_bronze(spark):
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{DATA_DIR}/airlines.csv")
        .withColumn("ingested_at", current_timestamp())
    )
    df.writeTo("nessie.bronze.airlines_raw").createOrReplace()


if __name__ == "__main__":
    spark = get_spark_session()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")

    load_airports_bronze(spark)
    load_airlines_bronze(spark)

    print("bronze.airports_raw:", spark.table("nessie.bronze.airports_raw").count())
    print("bronze.airlines_raw:", spark.table("nessie.bronze.airlines_raw").count())
