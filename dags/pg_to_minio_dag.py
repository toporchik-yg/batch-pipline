from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

default_args = {
    'owner': 'spark',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 14),

}

with DAG(
    dag_id='pg_to_minio_dag',
    description='Ждёт выполнение дага gen_users...\n'
                    'Наичнает процесс переклаки из постгри в объектное хранилище(MiniO) через скрипт scripts/pg_to_minio.py',
    default_args=default_args,
) as dag:
    '''sensor_dag_gen = ExternalTaskSensor(
        task_id='sensor_dag_gen',
        external_dag_id='DAG_gen_transaction',
        external_task_id='copy_csv_to_pg',
        mode='reschedule',
        timeout=7200,
        poke_interval=120,
        soft_fail=False,

    )'''


    pg_to_minio_task = SparkSubmitOperator(
        task_id='pg_to_minio_task',
        conn_id='spark_conn',
        application='/home/jovyan/scripts/pg_to_minio.py',
        total_executor_cores=2,
        executor_cores=1,
        executor_memory='1G',
        driver_memory='1G',
        name='pg_to_minio_task',
        jars='/opt/spark/jars/postgresql-42.6.0.jar,'
             '/opt/spark/jars/hadoop-aws-3.3.6.jar,'
             '/opt/spark/jars/aws-java-sdk-bundle-1.12.526.jar,'
             '/opt/spark/jars/hadoop-client-runtime-3.3.6.jar,'
             '/opt/spark/jars/hadoop-client-api-3.3.6.jar',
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
    trigger_minio_to_clickhouse= TriggerDagRunOperator(
        task_id='trigger_minio_to_clickhouse',
        trigger_dag_id='minio_to_clickhouse_dag',
        dag=dag,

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
pg_to_minio_task>>trigger_minio_to_clickhouse


