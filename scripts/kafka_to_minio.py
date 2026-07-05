from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, date_format, col, from_json
from pyspark.sql.types import StructType, StringType, TimestampType

# --- 1. Spark session ---
spark = SparkSession.builder.appName("KafkaToMinIOTransactions").getOrCreate()

# --- 2. Настройка доступа к MinIO ---
hadoop_conf = spark._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.access.key", "minio")
hadoop_conf.set("fs.s3a.secret.key", "minio123")
hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
hadoop_conf.set("fs.s3a.path.style.access", "true")

# --- 3. Чтение из Kafka ---
df = spark.readStream.format("kafka")\
    .option("kafka.bootstrap.servers", "kafka:9092")\
    .option("subscribe", "pg.stg.transactions_stream")\
    .option("startingOffsets", "earliest")\
    .load()

#df_str = df.selectExpr("CAST(value AS STRING)")
df_str = df \
    .selectExpr("CAST(value AS STRING)", "timestamp") \
    .withColumn("kafka_timestamp", col("timestamp").cast(TimestampType())) \
    .withColumn("ingest_date", date_format("kafka_timestamp", "yyyy_MM_dd")) \
    .withColumn("ingest_time", current_timestamp())

checkpoint_path = "/tmp/checkpoint_new"
# --- 4. Запись в MinIO ---
query_minio = df_str.writeStream \
    .format("parquet") \
    .option("checkpointLocation", checkpoint_path) \
    .option("path", "s3a://bucket/kafka_output") \
    .trigger(processingTime="5 minutes") \
    .option("maxRecordsPerFile", "1000000") \
    .queryName("kafka_to_minio") \
    .option("spark.sql.streaming.fileSink.log.compactInterval", "0") \
    .partitionBy('ingest_date') \
    .start()

query_minio.awaitTermination()