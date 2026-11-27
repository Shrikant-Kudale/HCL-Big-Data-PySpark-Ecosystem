"""
Day-12: Airflow orchestration for the converged Telecom + Banking lakehouse.
Streaming jobs run continuously (managed by YARN); this DAG handles batch Gold builds, weekly model retraining,
lakehouse maintenance and data-quality reconciliation.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.bash import BashSensor
from airflow.utils.trigger_rule import TriggerRule

REPO = "/opt/airflow/dags/hcl_lakehouse"
PACKAGES = "io.delta:delta-spark_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0"
COMMON_CONF = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.shuffleTracking.enabled": "true",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
}

default_args = {
    "owner": "hcltech-bigdata-practice",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=3),
    "email": ["data-platform-oncall@hcl-bigdata.local"],
    "email_on_failure": True,
}


def is_retraining_day(ds, **_):
    weekday = datetime.strptime(ds, "%Y-%m-%d").weekday()
    return "train_fraud_model" if weekday == 6 else "skip_retraining"      # Sunday


with DAG(
    dag_id="telecom_banking_lakehouse_daily",
    description="Customer-360 build, fraud model retraining, maintenance and reconciliation",
    default_args=default_args,
    start_date=datetime(2026, 11, 16),
    schedule="30 1 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["hcltech", "lakehouse", "telecom", "banking"],
    dagrun_timeout=timedelta(hours=6),
) as dag:

    start = EmptyOperator(task_id="start")

    verify_streaming_alive = BashSensor(
        task_id="verify_streaming_alive",
        bash_command="yarn application -list -appStates RUNNING | grep -E 'day12-(kafka-to-bronze|bronze-to-silver-gold|fraud-scoring)' | wc -l | awk '{exit ($1 >= 3) ? 0 : 1}'",
        poke_interval=60,
        timeout=600,
        mode="reschedule",
    )

    wait_for_silver_partition = BashSensor(
        task_id="wait_for_silver_partition",
        bash_command="hdfs dfs -test -d hdfs:///lakehouse/hcl_converged/silver/cdr/event_date={{ ds }}",
        poke_interval=120,
        timeout=3600,
        mode="reschedule",
    )

    build_customer_360 = SparkSubmitOperator(
        task_id="build_customer_360",
        conn_id="spark_yarn",
        application=f"{REPO}/Day-12/customer360_skew_join.py",
        py_files=f"{REPO}/Day-12/common_config.py",
        files=f"{REPO}/Day-12/pipeline_config.yml",
        application_args=["{{ ds }}"],
        packages=PACKAGES,
        name="customer360-{{ ds_nodash }}",
        conf={**COMMON_CONF, "spark.yarn.queue": "etl", "spark.dynamicAllocation.maxExecutors": "100"},
        executor_memory="16g", executor_cores=5, driver_memory="6g",
        sla=timedelta(hours=2),
    )

    branch_retrain = BranchPythonOperator(task_id="branch_retrain", python_callable=is_retraining_day)

    train_fraud_model = SparkSubmitOperator(
        task_id="train_fraud_model",
        conn_id="spark_yarn",
        application=f"{REPO}/Day-12/fraud_model_training.py",
        py_files=f"{REPO}/Day-12/common_config.py",
        files=f"{REPO}/Day-12/pipeline_config.yml",
        packages=PACKAGES,
        name="fraud-training-{{ ds_nodash }}",
        conf={**COMMON_CONF, "spark.yarn.queue": "ml"},
        executor_memory="20g", executor_cores=4, driver_memory="8g",
    )
    skip_retraining = EmptyOperator(task_id="skip_retraining")

    maintenance_gold = BashOperator(
        task_id="optimize_vacuum_gold",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        bash_command=(
            "spark-sql --master yarn --queue etl --packages " + PACKAGES + " "
            "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
            "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
            "-e \"OPTIMIZE delta.`hdfs:///lakehouse/hcl_converged/gold/customer_360` ZORDER BY (customer_id); "
            "OPTIMIZE delta.`hdfs:///lakehouse/hcl_converged/silver/payments` ZORDER BY (customer_id, event_ts); "
            "VACUUM delta.`hdfs:///lakehouse/hcl_converged/gold/customer_360` RETAIN 168 HOURS;\""
        ),
    )

    reconcile = BashOperator(
        task_id="dq_reconciliation",
        bash_command=(
            "spark-sql --master yarn --queue etl --packages " + PACKAGES + " "
            "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
            "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
            "-e \"SELECT 'c360_rows' AS metric, COUNT(*) AS value FROM delta.`hdfs:///lakehouse/hcl_converged/gold/customer_360` WHERE run_date = '{{ ds }}' "
            "UNION ALL SELECT 'quarantined_rows', COUNT(*) FROM delta.`hdfs:///lakehouse/hcl_converged/silver/quarantine` "
            "WHERE to_date(ingest_ts) = '{{ ds }}';\""
        ),
    )

    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    start >> [verify_streaming_alive, wait_for_silver_partition] >> build_customer_360 >> branch_retrain
    branch_retrain >> [train_fraud_model, skip_retraining] >> maintenance_gold >> reconcile >> end
