"""
Example 3: Reuse a TaskGroup inside a hand-written DAG.

This DAG shows how to embed the same S3-to-Snowflake building block inside a
larger pipeline. Unlike the whole-DAG factory example, this pattern lets the DAG
author add custom upstream and downstream tasks around the reusable load step.

Use this pattern when the shared workflow is only one section of a larger DAG.
"""

from airflow.sdk import dag, get_current_context, task
from pendulum import datetime

from dags.reusable_s3_to_snowflake import S3ToSnowflakeConfig, s3_to_snowflake_task_group


@dag(
    dag_id="example_03_s3_to_snowflake_task_group",
    schedule="@daily",
    start_date=datetime(2026, 7, 1, tz="America/Chicago"),
    catchup=False,
    default_args={"owner": "data-team", "retries": 2},
    tags=["example", "s3", "snowflake", "task-group"],
)
def example_03_s3_to_snowflake_task_group():
    @task
    def prepare_load_window() -> str:
        # TaskFlow tasks can read runtime context inside the task body. This
        # returns the partition key for the current logical date.
        context = get_current_context()
        return context["ds_nodash"]

    @task
    def publish_load_complete(load_window: str) -> None:
        # In a real DAG this might publish a metric, emit a dataset event, or
        # notify a downstream system. It is intentionally simple here.
        print(f"Finished Snowflake load for {load_window}")

    load_window = prepare_load_window()

    # The reusable TaskGroup renders the standard COPY INTO task, but the DAG
    # author still controls where that group sits in the larger dependency graph.
    load = s3_to_snowflake_task_group(
        S3ToSnowflakeConfig(
            dag_id="unused_for_task_group_example",
            group_id="load_orders_from_s3",
            stage="RAW_ORDERS_STAGE",
            prefix="orders/{{ ds_nodash }}/",
            table="ORDERS_RAW",
            schema="RAW",
            database="ANALYTICS",
            warehouse="LOAD_WH",
            file_format="CSV_FILE_FORMAT",
            copy_options="ON_ERROR = CONTINUE",
            snowflake_conn_id="snowflake_default",
        )
    )

    load_window >> load >> publish_load_complete(load_window)


example_03_s3_to_snowflake_task_group()
