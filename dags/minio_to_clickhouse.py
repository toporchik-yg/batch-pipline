from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    'owner': 'spark',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 21),


}

with DAG(
    dag_id='minio_to_clickhouse_dag',
    default_args=default_args,
    catchup=False,
) as dag:
    minio_to_clickhouse_task = SparkSubmitOperator(
        task_id='minio_to_clickhouse_task',
        conn_id='spark_conn',
        application='/home/jovyan/scripts/minio_to_clickhouse.py',
        total_executor_cores=2,
        executor_cores=1,
        executor_memory='1G',
        driver_memory='1G',
        name='minio_to_clickhouse_task',
        jars='/opt/spark/jars/clickhouse-jdbc-0.5.0-all.jar,'
             '/opt/spark/jars/hadoop-aws-3.3.6.jar,'
             '/opt/spark/jars/aws-java-sdk-bundle-1.12.526.jar,'
             '/opt/spark/jars/hadoop-client-runtime-3.3.6.jar,'
             '/opt/spark/jars/hadoop-client-api-3.3.6.jar,'
             '/opt/spark/jars/hadoop-auth-3.3.6.jar,'
             '/opt/spark/jars/hadoop-common-3.3.6.jar',
        conf={
            'spark.hadoop.fs.s3a.endpoint': 'http://minio:9000',
            'spark.hadoop.fs.s3a.access.key': 'minio',
            'spark.hadoop.fs.s3a.secret.key': 'minio123',
            'spark.hadoop.fs.s3a.path.style.access': 'true',
            "spark.executor.memory": "1g",
            "spark.driver.memory": "1g",
            #'spark.myapp.config.key': 'my_value'

            #'spark.serializer': 'org.apache.spark.serializer.KryoSerializer'
            },
        )

"""docker exec -it spark 
spark-submit 
--jars 
/opt/spark/jars/clickhouse-jdbc-0.5.0-all.jar,
/opt/spark/jars/hadoop-aws-3.3.6.jar,
/opt/spark/jars/aws-java-sdk-bundle-1.12.526.jar,
/opt/spark/jars/hadoop-auth-3.3.6.jar,
/opt/spark/jars/hadoop-common-3.3.6.jar 
--conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 
--conf spark.hadoop.fs.s3a.access.key=minio 
--conf spark.hadoop.fs.s3a.secret.key=minio123 
--conf spark.hadoop.fs.s3a.path.style.access=true 
/home/jovyan/scripts/minio_to_clickhouse.py 
"""
minio_to_clickhouse_task