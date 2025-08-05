from airflow import DAG
from airflow.decorators import task
from airflow.hooks.base import BaseHook
from airflow.operators.bash import BashOperator
from airflow.operators.postgres_operator import PostgresOperator
from datetime import datetime, timedelta
import pandas as pd
import os
import logging
import shutil
import psycopg2

default_args = {
    'start_date': datetime(2025, 8, 4),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'sla': timedelta(minutes=10),
    'catchup': False
}

dag = DAG(
    dag_id='etl_micro_pipeline_taskflow',
    default_args=default_args,
    schedule_interval='0 8 * * *',
    tags=["etl"],
)

TEMP_DIR = '/opt/airflow/data'
FILENAME = 'data.csv'

@task()
def generate_csv() -> str:
    logging.info("Generating CSV file...")
    os.makedirs(TEMP_DIR, exist_ok=True)
    full_path = os.path.join(TEMP_DIR, FILENAME)
    df = pd.DataFrame({
        'id': [1, 2, 3],
        'name': ['Alice', 'Bob', 'Charlie']
    })
    df.to_csv(full_path, index=False)
    logging.info(f"CSV file created at: {full_path}")
    return full_path

@task()
def move_file(path: str) -> str:
    logging.info(f"Moving file: {path}")
    new_path = path.replace(FILENAME, f'processed_{FILENAME}')
    shutil.copy2(path, new_path)
    #os.rename(path, new_path)
    logging.info(f"File moved to: {new_path}")
    return new_path

@task()
def prepare_copy_sql(path: str) -> str:
    sql = f"""
        COPY airflow_demo(id, name)
        FROM '{path}'
        DELIMITER ',' CSV HEADER;
    """
    logging.info("Generated SQL COPY statement:")
    logging.info(sql.strip())
    return sql

create_table_task = PostgresOperator(
    task_id='create_table',
    postgres_conn_id='postgres_default',
    sql="""
        CREATE TABLE IF NOT EXISTS airflow_demo (
            id INT,
            name TEXT
        );
    """,
    sla=timedelta(minutes=3),
    retries=1,
    retry_delay=timedelta(minutes=2),
    dag=dag
)

@task()
def load_csv_to_postgres(path: str):
    df = pd.read_csv(path)
    conn_info = BaseHook.get_connection('postgres_default')
    conn = psycopg2.connect(
        host=conn_info.host,
        dbname=conn_info.schema,
        user=conn_info.login,
        password=conn_info.password,
        port=conn_info.port
    )
    cur = conn.cursor()
    for _, row in df.iterrows():
        cur.execute("INSERT INTO airflow_demo (id, name) VALUES (%s, %s)", (row['id'], row['name']))
    conn.commit()
    cur.close()
    conn.close()
    logging.info("Data loaded into PostgreSQL")

with dag:
    csv_path = generate_csv()
    moved_path = move_file(csv_path)
    load_task = load_csv_to_postgres(moved_path)
    create_table_task >> load_task