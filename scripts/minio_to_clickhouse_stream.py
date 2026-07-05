from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, LongType
from pyspark.sql.functions import from_json, col, to_timestamp
from datetime import datetime, date

spark = SparkSession.builder.appName("S3_to_ClickHouse").getOrCreate()
today = date.today()
default_folders = ['batch_output', 'kafka_output', 'generate'] # для удобства
bucket_folder = default_folders[1]
metadata_path = f"s3a://bucket/{bucket_folder}/_spark_metadata"

# Схема JSON (та же, что выше)
json_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("discount_applied", DoubleType(), True),
    StructField("order_date", LongType(), True),
    StructField("payment_method", StringType(), True),
    StructField("delivery_status", StringType(), True),
    StructField("country", StringType(), True),
    StructField("city", StringType(), True),
    StructField("device_type", StringType(), True)
])

# Читаем паркеты из MinIO
df = spark.read.parquet(f"s3a://bucket/{bucket_folder}/ingest*")

# JDBC параметры ClickHouse (HTTP-порт 8123)
clickhouse_url = "jdbc:clickhouse://clickhouse:8123/default"
target_table = "transactions_stream"

df_final = df \
    .select(from_json(col("value"), json_schema).alias("data"), "kafka_timestamp", "ingest_time") \
    .select("data.*", "kafka_timestamp", "ingest_time") \
    .withColumn("order_date",
                to_timestamp(col("order_date") / 1000))



(
    df_final.write
      .format("jdbc")
      .option("url", clickhouse_url)
      .option("dbtable", target_table)
      .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
      .option("createTableOptions", "ENGINE=MergeTree ORDER BY tuple()")
      .option("batchsize", "10000")
      .option("recursiveFileLookup", "true")
      .mode("overwrite")
      .save()
)
print(f"Count of records read: {df_final.count()}")
print(f"Schema: {df_final.printSchema()}")
print(f"Sample data: {df_final.show(5)}")
spark.stop()


"""
docker exec -it spark-master spark-submit --jars /opt/spark/jars/clickhouse-jdbc-0.5.0-all.jar,/opt/spark/jars/hadoop-aws-3.3.6.jar,/opt/spark/jars/aws-java-sdk-bundle-1.12.526.jar,/opt/spark/jars/hadoop-auth-3.3.6.jar,/opt/spark/jars/hadoop-common-3.3.6.jar --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.access.key=minio --conf spark.hadoop.fs.s3a.secret.key=minio123 --conf spark.hadoop.fs.s3a.path.style.access=true /home/jovyan/scripts/minio_to_clickhouse_stream.py 
"""