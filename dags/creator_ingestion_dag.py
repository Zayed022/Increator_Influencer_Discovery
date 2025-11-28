from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
from airflow.providers.amazon.aws.operators.kinesis_firehose import AwsFirehoseOperator

# Simple example: daily refresh for Instagram creators
# In reality you'd parametrize by platform and use pools to enforce rate limits.

DEFAULT_ARGS = {
    "owner": "increator",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="instagram_creator_refresh",
    default_args=DEFAULT_ARGS,
    description="Refresh Instagram creator metrics and enqueue to Kinesis",
    schedule_interval="0 3 * * *",  # 3am UTC daily
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["instagram", "refresh"],
) as dag:

    start = EmptyOperator(task_id="start")

    # Task 1: select batch of creators to refresh
    # This could be a PythonOperator hitting Aurora; simplified here.
    select_batch = EcsRunTaskOperator(
        task_id="select_batch",
        cluster="increator-ecs-cluster",
        task_definition="aurora-batch-selector",
        launch_type="FARGATE",
        overrides={
            "containerOverrides": [
                {
                    "name": "aurora-batch-selector",
                    "command": [
                        "python",
                        "select_creators.py",
                        "--platform=instagram",
                        "--limit=50000",
                    ],
                }
            ]
        },
        network_configuration={
            "awsvpcConfiguration": {
                "subnets": ["subnet-xxxx"],
                "assignPublicIp": "DISABLED",
                "securityGroups": ["sg-xxxx"],
            }
        },
        aws_conn_id="aws_default",
    )

    # Task 2: run connector workers to hit Instagram APIs and emit events to Kinesis
    run_connectors = EcsRunTaskOperator(
        task_id="run_connectors",
        cluster="increator-ecs-cluster",
        task_definition="instagram-connector-task",
        launch_type="FARGATE",
        overrides={
            "containerOverrides": [
                {
                    "name": "instagram-connector",
                    "command": [
                        "python",
                        "run_connector.py",
                        "--mode=refresh",
                        "--batch_source=aurora",
                        "--output_stream=creator-ingestion-stream",
                    ],
                }
            ]
        },
        network_configuration={
            "awsvpcConfiguration": {
                "subnets": ["subnet-xxxx"],
                "assignPublicIp": "DISABLED",
                "securityGroups": ["sg-xxxx"],
            }
        },
        aws_conn_id="aws_default",
        pool="instagram_rate_limited",  # controls concurrent tasks
    )

    # Optional: small task to push a heartbeat / metrics
    heartbeat = EmptyOperator(task_id="heartbeat")

    start >> select_batch >> run_connectors >> heartbeat
