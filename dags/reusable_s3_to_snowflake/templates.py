"""
Reusable S3-to-Snowflake building blocks.

The project uses this module two ways:
1. `s3_to_snowflake_task_group()` renders a reusable TaskGroup.
2. `build_s3_to_snowflake_dag()` wraps that TaskGroup in a full DAG.
"""

from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.snowflake.transfers.copy_into_snowflake import (
    CopyFromExternalStageToSnowflakeOperator,
)
from airflow.sdk import TaskGroup, dag, task

from dags.reusable_s3_to_snowflake.configs import S3ToSnowflakeConfig


def s3_to_snowflake_task_group(config: S3ToSnowflakeConfig) -> TaskGroup:
    # A TaskGroup packages the load workflow so it can be reused inside many
    # DAGs while still appearing as one logical group in the Airflow UI.
    with TaskGroup(group_id=config.group_id) as group:
        # S3ListOperator is the first operator in the workflow. It lists the
        # files available for this run and pushes that list to XCom.
        list_landing_files = S3ListOperator(
            task_id="list_landing_files",
            bucket=config.s3_bucket,
            prefix=config.s3_prefix or config.prefix,
            aws_conn_id=config.aws_conn_id,
        )

        @task
        def build_load_manifest(keys: list[str]) -> dict[str, object]:
            # This TaskFlow task consumes the S3ListOperator XCom and returns a
            # smaller manifest. Returning a value from @task pushes it to XCom.
            filtered_keys = sorted(key for key in keys or [] if not key.endswith("/"))
            return {
                "file_count": len(filtered_keys),
                "files": filtered_keys,
            }

        @task
        def log_load_manifest(manifest: dict[str, object]) -> None:
            print(f"Preparing to load {manifest['file_count']} files into Snowflake")

        manifest = build_load_manifest(list_landing_files.output)
        log_manifest = log_load_manifest(manifest)

        # The Snowflake operator performs the actual COPY INTO. In this teaching
        # example it loads from the same prefix that was listed above, so readers
        # can see the S3 discovery step and the Snowflake load step separately.
        copy_into_snowflake = CopyFromExternalStageToSnowflakeOperator(
            task_id="copy_into_snowflake",
            snowflake_conn_id=config.snowflake_conn_id,
            stage=config.stage,
            table=config.table,
            schema=config.schema,
            database=config.database,
            warehouse=config.warehouse,
            role=config.role,
            prefix=config.prefix,
            files=list(config.files) if config.files is not None else None,
            pattern=config.pattern,
            file_format=config.file_format,
            copy_options=config.copy_options,
            validation_mode=config.validation_mode,
        )

        list_landing_files >> manifest >> log_manifest >> copy_into_snowflake

    return group


def build_s3_to_snowflake_dag(config: S3ToSnowflakeConfig):
    # The factory hides repetitive DAG boilerplate while still producing a
    # normal Airflow DAG object. This keeps each example DAG small and focused
    # on the configuration that changes between pipelines.
    @dag(
        dag_id=config.dag_id,
        schedule=config.schedule,
        start_date=config.start_date,
        catchup=config.catchup,
        default_args={"owner": config.owner, "retries": config.retries},
        tags=config.tags,
        template_searchpath=config.template_searchpath,
    )
    def _s3_to_snowflake_dag():
        load = s3_to_snowflake_task_group(config)

        # This optional SQL step demonstrates how the template can be extended
        # without forcing every DAG to include a transform task.
        if config.post_load_sql:
            transform = SQLExecuteQueryOperator(
                task_id="post_load_transform",
                conn_id=config.snowflake_conn_id,
                database=config.database,
                sql=config.post_load_sql,
            )
            load >> transform

    return _s3_to_snowflake_dag()
