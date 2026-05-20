from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime
from airflow.operators.python import PythonOperator
import mysql.connector
import csv

def export_mysql_to_csv(tablename, filename):

    conn = mysql.connector.connect(
        host="mysql-db",
        user="root",
        password="root",
        database="ecommerce"
    )

    cursor = conn.cursor()
    cursor.execute(f"SELECT * FROM {tablename}")

    with open(f"/opt/stage_data/{filename}.csv", "w", newline="") as f:
        writer = csv.writer(f)

        # header
        writer.writerow([i[0] for i in cursor.description])

        # data
        writer.writerows(cursor.fetchall())

    cursor.close()
    conn.close()

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 2, 1)
}

dag = DAG( dag_id="daily_sales_pipeline",
           schedule_interval="@daily",
           catchup=False,
           default_args=default_args)

extr = SparkSubmitOperator( task_id="extract",
                            application="/opt/jobs/extract.py",
                            conn_id="spark_default",
                            dag=dag)

# clean blink it -> save to mysql
trans_blinkit = SparkSubmitOperator( task_id="transform_blinkit",
                            application="/opt/jobs/blinkit_trans.py",
                            conn_id="spark_default",
                            dag=dag)

# clean zepto it -> save to mysql
trans_zepto = SparkSubmitOperator( task_id="transform_zepto",
                            application="/opt/jobs/zepto_trans.py",
                            conn_id="spark_default",
                            dag=dag)

# clean nykaa it -> save to mysql
trans_nykaa= SparkSubmitOperator( task_id="transform_nykaa",
                            application="/opt/jobs/nykaa_trans.py",
                            conn_id="spark_default",
                            dag=dag)

# clean myntra it -> save to mysql
trans_myntra = SparkSubmitOperator( task_id="transform_myntra",
                            application="/opt/jobs/myntra_trans.py",
                            conn_id="spark_default",
                            dag=dag)

# read all of them and save to daily_sales table
load_daily_sales = SparkSubmitOperator( task_id="load_daily_sales",
                            application="/opt/jobs/load.py",
                            conn_id="spark_default",
                            dag=dag)

export_csv = PythonOperator(
    task_id="export_csv",
    python_callable=export_mysql_to_csv,
    op_kwargs = {
    "tablename": "daily_sales",
    "filename": "daily_sales"
    },
    dag=dag
)

extr >> [trans_blinkit, trans_zepto, trans_nykaa, trans_myntra] >> load_daily_sales >> export_csv