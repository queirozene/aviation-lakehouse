from common.spark_session import get_spark_session

if __name__ == "__main__":
    spark = get_spark_session()
    count = spark.table("nessie.bronze.flight_positions").count()
    print(f"ROW_COUNT:{count}")
