from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta
import requests
import time




# --- Конфигурация ---
SPARK_REST = "http://spark-master:6066"
SPARK_JSON = "http://spark-master:8080/json"
APP_NAME = "KafkaToMinIO-Streaming"
SCRIPT = "/home/jovyan/scripts/kafka_to_minio.py"

default_args = {
    'owner': 'Spark_Streaming',
    'depends_on_past': False,
    'start_date': datetime(2026, 6, 10),
    #'email': ['toporchik.yg@gmail.com'],

}


with DAG(
    dag_id='kafka_to_minio_dag',
    description='Работает со скриптом спарк стриминга',
    default_args=default_args,
    catchup=False,
) as dag:

    '''check_status = PythonOperator(
        task_id='check_status_streaming',
    )'''

    start_streaming = SparkSubmitOperator(
        task_id='start_streaming',
        conn_id='spark_conn',
        application='/home/jovyan/scripts/kafka_to_minio.py',
        total_executor_cores=2,
        executor_cores=1,
        executor_memory='1G',
        driver_memory='1G',
        name='kafka_to_minio',
        # Исправлено: jars через запятую без пробелов
        jars='/opt/spark/jars/clickhouse-jdbc-0.5.0-all.jar,/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar',
        # Исправлено: packages как строка
        packages='org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262',
        conf={
            'spark.hadoop.fs.s3a.endpoint': 'http://minio:9000',
            'spark.hadoop.fs.s3a.access.key': 'minio',
            'spark.hadoop.fs.s3a.secret.key': 'minio123',
            'spark.hadoop.fs.s3a.path.style.access': 'true',
            "spark.executor.memory": "1g",
            "spark.driver.memory": "1g",
        },
    )

start_streaming

"""jars='/opt/spark/jars/clickhouse-jdbc-0.5.0-all.jar,'
             '/opt/spark/jars/hadoop-aws-3.3.6.jar,'
             '/opt/spark/jars/aws-java-sdk-bundle-1.12.526.jar,'
             '/opt/spark/jars/hadoop-client-runtime-3.3.6.jar,'
             '/opt/spark/jars/hadoop-client-api-3.3.6.jar,'
             '/opt/spark/jars/hadoop-auth-3.3.6.jar,'
             '/opt/spark/jars/hadoop-common-3.3.6.jar',"""


"""jars='/opt/spark/jars/clickhouse-jdbc-0.5.0-all.jar'
            '/opt/spark/jars/aws-java-sdk-bundle-1.12.526.jar,',
        packages='org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1',"""