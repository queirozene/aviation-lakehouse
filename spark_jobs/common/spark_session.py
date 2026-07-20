from pyspark.sql import SparkSession

ICEBERG_VERSION = "1.11.0"
SPARK_VERSION = "3.4.0"             # versao real do Spark na imagem apache/spark-py
SPARK_SCALA_SUFFIX = "3.4_2.12"
NESSIE_EXTENSIONS_VERSION = "0.108.2"


def get_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Aviation Lakehouse")
        .config("spark.jars.ivy", "/opt/spark_jobs/.ivy2")
        .config("spark.jars.packages", ",".join([
            f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_SCALA_SUFFIX}:{ICEBERG_VERSION}",
            f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
            f"org.projectnessie.nessie-integrations:nessie-spark-extensions-{SPARK_SCALA_SUFFIX}:{NESSIE_EXTENSIONS_VERSION}",
            f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}",
        ]))
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "org.projectnessie.spark.extensions.NessieSparkSessionExtensions")
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v1")
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.warehouse", "s3a://warehouse/")
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.nessie.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
        .config("spark.sql.catalog.nessie.s3.access-key-id", "minioadmin")
        .config("spark.sql.catalog.nessie.s3.secret-access-key", "minioadmin")
        .getOrCreate()
    )
