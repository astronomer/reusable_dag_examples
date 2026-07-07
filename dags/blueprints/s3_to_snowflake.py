"""
Blueprint template for the S3-to-Snowflake load workflow.

Blueprint is useful when platform engineers want to expose a governed template
to DAG authors. The Python class owns the Airflow implementation, while YAML
files choose the validated configuration values.
"""

from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.snowflake.transfers.copy_into_snowflake import (
    CopyFromExternalStageToSnowflakeOperator,
)
from airflow.sdk import TaskGroup, task
from blueprint import BaseModel, Blueprint, Field
from pydantic import ConfigDict


class S3ToSnowflakeConfig(BaseModel):
    # extra="forbid" makes YAML typos fail validation instead of being silently
    # ignored. That is especially helpful for self-service DAG authors.
    model_config = ConfigDict(extra="forbid")

    # Field descriptions flow into Blueprint CLI output and generated schemas.
    s3_bucket: str = Field(description="S3 bucket containing landing files")
    stage: str = Field(description="Snowflake external stage that points at the source bucket")
    table: str = Field(description="Target Snowflake table")
    file_format: str = Field(description="Snowflake file format name or inline file format")
    aws_conn_id: str = Field(default="aws_default")
    snowflake_conn_id: str = Field(default="snowflake_default")
    snowflake_schema: str | None = None
    database: str | None = None
    warehouse: str | None = None
    role: str | None = None
    prefix: str | None = Field(default=None, description="S3 and stage-relative prefix to load")
    pattern: str | None = Field(default=None, description="Snowflake COPY pattern")
    copy_options: str | None = Field(default=None, description="Snowflake COPY options")
    validation_mode: str | None = Field(default=None, description="Snowflake COPY validation mode")


class S3ToSnowflake(Blueprint[S3ToSnowflakeConfig]):
    """List S3 files, build a manifest, and load them into Snowflake."""

    # YAML authors reference this name in the `blueprint:` field.
    name = "s3_to_snowflake"

    def render(self, config: S3ToSnowflakeConfig) -> TaskGroup:
        # The Blueprint renders a TaskGroup so a single YAML step can expand to
        # multiple Airflow tasks while staying visually grouped in the UI.
        with TaskGroup(group_id=self.step_id) as group:
            list_landing_files = S3ListOperator(
                task_id="list_landing_files",
                bucket=config.s3_bucket,
                prefix=config.prefix,
                aws_conn_id=config.aws_conn_id,
            )

            @task
            def build_load_manifest(keys: list[str]) -> dict[str, object]:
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

            copy_into_snowflake = CopyFromExternalStageToSnowflakeOperator(
                task_id="copy_into_snowflake",
                snowflake_conn_id=config.snowflake_conn_id,
                stage=config.stage,
                table=config.table,
                schema=config.snowflake_schema,
                database=config.database,
                warehouse=config.warehouse,
                role=config.role,
                prefix=config.prefix,
                pattern=config.pattern,
                file_format=config.file_format,
                copy_options=config.copy_options,
                validation_mode=config.validation_mode,
            )

            list_landing_files >> manifest >> log_manifest >> copy_into_snowflake

        return group
