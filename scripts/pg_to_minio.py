#!/usr/bin/env python3
"""
Batch loader from PostgreSQL to MinIO (S3)
СКРИПТ МОЖНО ЗАПУСКАТЬ СРАЗУ БЕЗ НАСТРОЕК
"""
from dateutil.relativedelta import relativedelta
from pyspark.sql import SparkSession
from datetime import date, timedelta
from pyspark.sql.functions import col

def create_spark_session():
    """Создание SparkSession + конфиг для MinIO"""

    spark = (SparkSession.builder
             .appName("PostgresToMinIO")
             .getOrCreate())


    hadoop_conf = spark._jsc.hadoopConfiguration()
    hadoop_conf.set("fs.s3a.access.key", "minio")
    hadoop_conf.set("fs.s3a.secret.key", "minio123")
    hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
    hadoop_conf.set("fs.s3a.path.style.access", "true")

    return spark


def main():
    # JDBC параметры PostgreSQL
    jdbc_url = "jdbc:postgresql://postgres-src:5432/mydb"
    schema = 'raw'
    table = f'transactions'  # можно поменять
    user = "postgres"
    password = "postgres"
    today = date.today()
    previous_date = today - timedelta(days=1)
    # Выходной путь в MinIO
    output_path = f"s3a://bucket/batch_output/{today}/"

    # Создаём SparkSession
    spark = create_spark_session()

    try:
        query = f"""
        SELECT * 
        FROM {schema}.{table} 
        WHERE load_timestamp::date = '{today}'::date 
        """
        # Чтение из PostgreSQL
        df = spark.read \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("query", query) \
            .option("user", user) \
            .option("password", password) \
            .option("driver", "org.postgresql.Driver") \
            .load()
    #.option("dbtable", f"{schema}.{table}") \
    #df = df.filter(col("load_timestamp") == today) \


        print(f"загружено строк: {df.count()}")
        df.printSchema()

        # Запись в MinIO
        df.write.mode("overwrite").parquet(output_path)

    except Exception as e:
        print(str(e))
        raise e
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
