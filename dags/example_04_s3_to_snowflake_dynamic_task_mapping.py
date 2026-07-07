"""
Example 4: Dynamic task mapping over files discovered at runtime.

This DAG lists the files present in an S3 landing prefix for the current run and
then maps load, archive, and delete tasks over that file list. The number of task
instances can change from run to run because it depends on the files found in S3.

Use this pattern when each discovered item should be processed independently.
"""

from airflow.providers.amazon.aws.operators.s3 import (
    S3CopyObjectOperator,
    S3DeleteObjectsOperator,
    S3ListOperator,
)
from airflow.providers.snowflake.transfers.copy_into_snowflake import (
    CopyFromExternalStageToSnowflakeOperator,
)
from airflow.sdk import dag, task
from pendulum import datetime

AWS_CONN_ID = "aws_default"
SNOWFLAKE_CONN_ID = "snowflake_default"
S3_BUCKET = "example-landing-bucket"
LANDING_BASE_PREFIX = "orders/"
ARCHIVE_BASE_PREFIX = "processed/orders/"
LANDING_PREFIX = f"{LANDING_BASE_PREFIX}{{{{ ds_nodash }}}}/"


@dag(
    dag_id="example_04_s3_to_snowflake_dynamic_task_mapping",
    schedule="@daily",
    start_date=datetime(2026, 7, 1, tz="America/Chicago"),
    catchup=False,
    default_args={"owner": "data-team", "retries": 2},
    tags=["example", "s3", "snowflake", "dynamic-task-mapping"],
)
def example_04_s3_to_snowflake_dynamic_task_mapping():
    # S3ListOperator returns a list of keys through XCom. That list becomes the
    # input to the mapped tasks below.
    list_landing_files = S3ListOperator(
        task_id="list_landing_files",
        bucket=S3_BUCKET,
        prefix=LANDING_PREFIX,
        aws_conn_id=AWS_CONN_ID,
    )

    @task
    def copy_file_batches(keys: list[str]) -> list[list[str]]:
        # CopyFromExternalStageToSnowflakeOperator expects its files argument to
        # be a list. Returning [[key], [key], ...] creates one mapped COPY task
        # per file while preserving the operator's expected parameter shape.
        return [[key] for key in sorted(keys or []) if not key.endswith("/")]

    @task
    def archive_kwargs(keys: list[str]) -> list[dict[str, str]]:
        # expand_kwargs maps each dictionary to one S3CopyObjectOperator task
        # instance. Each mapped task copies one landing file to processed/.
        return [
            {
                "source_bucket_name": S3_BUCKET,
                "dest_bucket_name": S3_BUCKET,
                "source_bucket_key": key,
                "dest_bucket_key": key.replace(LANDING_BASE_PREFIX, ARCHIVE_BASE_PREFIX, 1),
            }
            for key in sorted(keys or [])
            if not key.endswith("/")
        ]

    @task
    def delete_kwargs(keys: list[str]) -> list[dict[str, object]]:
        # Deleting after archive keeps the landing prefix clean after Snowflake
        # has loaded the file and S3 has retained a processed copy.
        return [
            {"bucket": S3_BUCKET, "keys": [key]}
            for key in sorted(keys or [])
            if not key.endswith("/")
        ]

    load_files = CopyFromExternalStageToSnowflakeOperator.partial(
        task_id="copy_file_into_snowflake",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        stage="RAW_ORDERS_STAGE",
        table="ORDERS_RAW",
        schema="RAW",
        database="ANALYTICS",
        warehouse="LOAD_WH",
        file_format="CSV_FILE_FORMAT",
        copy_options="ON_ERROR = CONTINUE",
    ).expand(files=copy_file_batches(list_landing_files.output))

    archive_files = S3CopyObjectOperator.partial(
        task_id="archive_landing_file",
        aws_conn_id=AWS_CONN_ID,
    ).expand_kwargs(archive_kwargs(list_landing_files.output))

    delete_files = S3DeleteObjectsOperator.partial(
        task_id="delete_landing_file",
        aws_conn_id=AWS_CONN_ID,
    ).expand_kwargs(delete_kwargs(list_landing_files.output))

    # The dependency applies to the mapped task collections. For each run, all
    # mapped loads must finish before archive starts, and archive before delete.
    load_files >> archive_files >> delete_files


example_04_s3_to_snowflake_dynamic_task_mapping()
